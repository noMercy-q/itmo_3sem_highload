FROM eclipse-temurin:11-jre-jammy
ARG HADOOP_VERSION=3.4.1

ENV HADOOP_HOME=/opt/hadoop HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV PATH=/opt/hadoop/bin:$PATH

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/hadoop \
    && curl -fSL --retry 3 "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
       | tar -xz -C /opt/hadoop --strip-components=1 \
         --exclude='*/share/doc' --exclude='*/share/hadoop/*/sources' \
         --exclude='*/share/hadoop/*/jdiff' \
         --exclude='*/lib/native' \
         "hadoop-${HADOOP_VERSION}/bin" \
         "hadoop-${HADOOP_VERSION}/libexec" \
         "hadoop-${HADOOP_VERSION}/etc/hadoop" \
         "hadoop-${HADOOP_VERSION}/share/hadoop/common" \
         "hadoop-${HADOOP_VERSION}/share/hadoop/hdfs" \
         "hadoop-${HADOOP_VERSION}/share/hadoop/mapreduce" \
         "hadoop-${HADOOP_VERSION}/share/hadoop/yarn" \
         "hadoop-${HADOOP_VERSION}/share/hadoop/tools/lib/hadoop-streaming-${HADOOP_VERSION}.jar" \
    && test -s "/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-${HADOOP_VERSION}.jar"

WORKDIR /work
