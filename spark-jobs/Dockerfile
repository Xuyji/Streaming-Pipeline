FROM apache/spark:3.5.3-scala2.12-java17-ubuntu
USER root
# S3A filesystem for reading/writing the data lake (versions match Spark 3.5's Hadoop 3.3.4).
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/hadoop-aws-3.3.4.jar /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar
COPY target/spark-jobs-1.0.0-SNAPSHOT.jar /opt/spark/jobs/spark-jobs.jar
USER spark
