package com.musicdata.spark;

import org.apache.spark.sql.SparkSession;

/** Job settings from environment variables, with defaults that match docker-compose. */
record JobConfig(
    String kafkaBootstrap,
    String topic,
    String cassandraHost,
    String keyspace,
    String s3Endpoint,
    String lakePath,
    String curatedPath,
    String checkpointPath,
    long maxOffsetsPerTrigger) {

  static JobConfig fromEnv() {
    return new JobConfig(
        env("KAFKA_BOOTSTRAP", "localhost:9092"),
        env("KAFKA_TOPIC", "listening-events"),
        env("CASSANDRA_HOST", "localhost"),
        env("CASSANDRA_KEYSPACE", "music_analytics"),
        env("S3_ENDPOINT", "http://localhost:9000"),
        env("LAKE_PATH", "s3a://music-lake/raw/listening_events"),
        env("CURATED_PATH", "s3a://music-lake/curated"),
        env("CHECKPOINT_PATH", "s3a://music-lake/checkpoints"),
        Long.parseLong(env("MAX_OFFSETS_PER_TRIGGER", "500000")));
  }

  SparkSession.Builder applyTo(SparkSession.Builder builder) {
    return builder
        .config("spark.cassandra.connection.host", cassandraHost)
        .config("spark.cassandra.output.consistency.level", "LOCAL_QUORUM")
        .config("spark.hadoop.fs.s3a.endpoint", s3Endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic");
  }

  private static String env(String name, String fallback) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? fallback : value;
  }
}
