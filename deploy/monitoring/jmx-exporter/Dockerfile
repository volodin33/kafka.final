# syntax=docker/dockerfile:1
FROM apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837

USER root
ARG JMX_EXPORTER_VERSION=1.7.0
ARG JMX_EXPORTER_SHA256=0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9
RUN mkdir -p /opt/jmx-exporter && \
    wget -q -O /opt/jmx-exporter/jmx_prometheus_javaagent.jar \
      "https://github.com/prometheus/jmx_exporter/releases/download/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar" && \
    echo "${JMX_EXPORTER_SHA256}  /opt/jmx-exporter/jmx_prometheus_javaagent.jar" | sha256sum -c - && \
    chown -R appuser:appuser /opt/jmx-exporter
USER appuser

EXPOSE 9404
