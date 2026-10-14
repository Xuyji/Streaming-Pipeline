FROM flink:1.20.0-java17
# Enable the S3 filesystem plugin for checkpoints/savepoints on S3.
RUN mkdir -p /opt/flink/plugins/s3-fs-presto \
 && cp /opt/flink/opt/flink-s3-fs-presto-1.20.0.jar /opt/flink/plugins/s3-fs-presto/
COPY target/flink-jobs-1.0.0-SNAPSHOT.jar /opt/flink/usrlib/flink-jobs.jar
