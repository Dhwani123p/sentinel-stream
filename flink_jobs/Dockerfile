# Flink 1.20 + PyFlink + the shared featurelib code. Build context: repo root.
FROM flink:1.20.1-scala_2.12-java17

# Ubuntu 22.04 ships Python 3.10 (PyFlink 1.20 supports 3.8-3.11).
# PyFlink's pemja and apache-flink have no aarch64 wheels and compile from
# source: they need a C toolchain and a full JDK (the base image has a JRE only).
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip python3-dev \
      build-essential openjdk-17-jdk-headless \
 && ln -sf /usr/bin/python3 /usr/bin/python \
 && rm -rf /var/lib/apt/lists/*

RUN JAVA_HOME=$(dirname $(dirname $(readlink -f $(which javac)))) \
    pip3 install --no-cache-dir apache-flink==1.20.1 redis==5.2.1 pyyaml==6.0.2

RUN curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-3.3.0-1.20.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar

COPY featurelib /opt/sentinel/featurelib
COPY stream /opt/sentinel/stream
COPY flink_jobs /opt/sentinel/flink_jobs
COPY config /opt/sentinel/config
COPY schemas /opt/sentinel/schemas
ENV PYTHONPATH=/opt/sentinel
