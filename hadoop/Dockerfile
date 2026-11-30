# Hadoop 3.3.6 image + Apache Pig 0.17.0, used for the namenode container, which is the
# client from which MapReduce and Pig jobs are submitted to YARN.
# Baking Pig into the image (instead of installing it into a running container) means it
# survives `docker compose down/up`.
FROM apache/hadoop:3
ARG PIG_VERSION=0.17.0
USER root
RUN curl -fsSL "https://downloads.apache.org/pig/pig-${PIG_VERSION}/pig-${PIG_VERSION}.tar.gz" \
      | tar -xz -C /opt \
 && ln -s "/opt/pig-${PIG_VERSION}" /opt/pig \
 && chmod -R a+rX "/opt/pig-${PIG_VERSION}"
# Pig's launcher locates Hadoop through HADOOP_HOME (the base image does not set it).
ENV HADOOP_HOME=/opt/hadoop \
    PIG_HOME=/opt/pig \
    PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/opt/hadoop/bin:/opt/pig/bin
USER hadoop
