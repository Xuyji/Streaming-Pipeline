# Local MinIO tests and a real AWS deployment

**Nothing in this repository has run on AWS.** The integration checks and the benchmark use MinIO, an
S3-compatible server, in Docker on one machine. This page says what those tests prove and what they can't.

## What the local tests cover

- The jobs read and write through the same S3A client (Hadoop 3.3.4) they would use against Amazon S3.
- Checkpoints, the Parquet lake and the daily overwrite work through the S3 API, also after the Spark job is killed.
- Final counts in Cassandra and the lake match an independent recount.

## What is different on AWS

| Area | In the local tests | On AWS |
|---|---|---|
| Speed | Storage on the same disk, no network | Every request crosses the network. Spark writes many small checkpoint files per batch, so batches would take longer. The benchmark numbers don't carry over |
| Renames | S3A renames by copying and deleting, on a fast local disk | Same method, slower. The daily job commits this way, so a failure in the middle of a commit can leave a partial partition until the date is run again |
| Request limits | None | S3 slows down callers that exceed its request rate per key prefix. Not tested |
| Credentials | Fixed test keys in environment variables | Should be an IAM role. `JobConfig` only accepts environment variables today, so this needs a code change |
| Addressing | `S3_ENDPOINT` points to MinIO, with path-style URLs | The Kubernetes config points to the `us-west-2` endpoint. Path-style URLs are forced on, which S3 accepts but doesn't recommend |
| Encryption and access | Plain HTTP, open to the machine | Needs TLS, a private bucket, a bucket policy and encryption settings. None are defined here |
| Kafka | One broker, one copy of each record, no login | Several brokers with replication 3, TLS and authentication. `acks=all` protects little with one broker |
| Cassandra | One node, one copy | Three or more nodes. `LOCAL_QUORUM` then needs two answers per write, which costs time |
| Failures | The Spark process killed once | Lost nodes, lost zones, network splits and expired credentials. Not tested |
| Cost | None | Compute, storage, requests and traffic. Not estimated |

## Before a real deployment

1. Let `JobConfig` use the default AWS credential chain, so a role can replace fixed keys.
2. Define the bucket, roles, network and clusters as code. This repository has Kubernetes manifests only, and they
   have never been applied to a cluster.
3. Run `bench/run.py load` against the real services and set alerts on lag and batch time from those results.
